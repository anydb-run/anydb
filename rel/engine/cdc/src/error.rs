//! Failures raised by the shared CDC pipeline.

use std::{io, result};

use anydb_base::{
  Error as BaseError, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_IO_ERROR,
  SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED, TimeoutKind, kv_err_to_base,
};
use anydb_spi_kv::KvErr;
use anydb_spi_type::{EngineId, TypeErr};
use hio_mesh::MeshError;
use thiserror::Error;

/// Failure of one CDC pipeline, safe-point or watch operation.
#[derive(Debug, Error)]
pub enum Error {
  /// Storage KV or CDC source failure.
  #[error(transparent)]
  Kv(#[from] KvErr),
  /// Shared base-layer failure returned by a replication sink.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// Outbound replication sink encoding or acknowledgement failure.
  #[error("replication error: {0}")]
  ReplFail(Box<str>),
  /// Shared core type or keyspace range validation failure.
  #[error(transparent)]
  Type(#[from] TypeErr),
  /// Cross-core mesh queue or wake failure.
  #[error(transparent)]
  Mesh(#[from] MeshError),
  /// A poll returned a watermark below the previously emitted one.
  #[error("cdc resolved timestamp regressed from {prev} to {next}")]
  ResolvedTsRegressed {
    /// Last emitted resolved timestamp.
    prev: u64,
    /// Regressed watermark returned by the source.
    next: u64,
  },
  /// The pipeline or its sink cancelled the operation.
  #[error("cdc pipeline was aborted")]
  Aborted,
  /// A service safe point was requested with a negative or zero lease.
  #[error("cdc safe point ttl must be positive")]
  InvalidSafePointTtl,
  /// A safe point cannot be installed before any change was emitted.
  #[error("cdc safe point cannot be zero")]
  ZeroSafePoint,
  /// A registration does not protect the pipeline's keyspace and slot.
  #[error("cdc safe point registration does not match the pipeline keyspace")]
  SafePointMismatch,
  /// A service identifier does not carry the expected keyspace namespace.
  #[error("cdc service id is not namespaced by the configured keyspace")]
  InvalidServiceId,
  /// Safe-point barrier timestamp lies behind the current transaction safe point.
  #[error("cdc safe point {requested} lies behind transaction safe point {floor}")]
  SafePointBehindFloor {
    /// Requested barrier timestamp.
    requested: u64,
    /// Current transaction safe-point floor.
    floor: u64,
  },
  /// A control-plane slot was handed to a sink that only supports engine slots.
  #[error("cdc control-plane slot cannot feed an engine replication sink")]
  SysSlotForSink,
  /// The pipeline slot and the sink target different engines.
  #[error("cdc pipeline engine {pipeline} does not match sink engine {sink}")]
  SlotEngineMismatch {
    /// Engine of the subscribed keyspace slot.
    pipeline: EngineId,
    /// Engine declared by the replication sink.
    sink: EngineId,
  },
  /// An inbound change carried no logical key.
  #[error("inbound cdc change has an empty key")]
  InboundEmptyKey,
  /// A logical relational key had a malformed table or colocated shard layout.
  #[error("inbound cdc change carries a malformed relational key")]
  CorruptLogicalKey,
  /// A requested previous-row image was missing or could not be resolved.
  #[error("cdc change is missing the requested previous-row image")]
  OldValueMissing,
  /// An inbound change committed before its transaction started.
  #[error("inbound cdc change starts at {start} after commit {commit}")]
  InboundStartAfterCommit {
    /// Transaction start timestamp.
    start: u64,
    /// Transaction commit timestamp.
    commit: u64,
  },
  /// An inbound change committed above the batch watermark.
  #[error("inbound cdc commit {commit} exceeds resolved watermark {resolved}")]
  InboundCommitAboveResolved {
    /// Commit timestamp of the offending change.
    commit: u64,
    /// Watermark of the batch carrying the change.
    resolved: u64,
  },
  /// A put change carried no after-image.
  #[error("inbound cdc put change has no value")]
  InboundPutWithoutValue,
  /// A delete change carried an after-image.
  #[error("inbound cdc delete change carries a value")]
  InboundDeleteWithValue,
  /// An inbound batch was not ordered by `(commit_ts, start_ts)`.
  #[error("inbound cdc change ({commit}, {start}) follows ({previous_commit}, {previous_start})")]
  InboundOutOfOrder {
    /// Commit timestamp of the preceding change.
    previous_commit: u64,
    /// Start timestamp of the preceding change.
    previous_start: u64,
    /// Commit timestamp of the offending change.
    commit: u64,
    /// Start timestamp of the offending change.
    start: u64,
  },
  /// An inbound DDL group carried an empty statement.
  #[error("inbound cdc ddl group carries an empty statement")]
  InboundEmptyDdl,
  /// An inbound DDL statement belongs to another org database.
  #[error("inbound cdc ddl belongs to org {org_id} database {db_id}")]
  InboundDdlScopeMismatch {
    /// Org declared by the statement.
    org_id: u64,
    /// Database declared by the statement.
    db_id: u64,
  },
  /// An inbound DDL statement committed above the batch watermark.
  #[error("inbound cdc ddl commit {commit} exceeds resolved watermark {resolved}")]
  InboundDdlCommitAboveResolved {
    /// Commit position of the offending statement.
    commit: u64,
    /// Watermark of the group carrying the statement.
    resolved: u64,
  },
  /// One commit group mixed DDL statements and row mutations.
  #[error("inbound cdc commit {commit} mixes ddl and row changes")]
  InboundDdlMixedWithRows {
    /// Commit position shared by the statement and the row change.
    commit: u64,
  },
}

/// Timeout kind carried by an [`anydb_spi_kv::KvErr`], if any.
#[inline]
const fn kv_timeout_kind(err: &KvErr) -> Option<TimeoutKind> {
  match err {
    KvErr::LockTimeout => Some(TimeoutKind::Lock),
    _ => None,
  }
}

impl Error {
  /// ISO SQLSTATE exposed by the server layer for this failure.
  #[must_use]
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Kv(err) => err.sqlstate(),
      Self::Base(err) => err.sqlstate(),
      Self::Type(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::ReplFail(_) => SQLSTATE_INTERNAL_ERROR,
      Self::Mesh(_) => SQLSTATE_IO_ERROR,
      Self::ResolvedTsRegressed { .. } | Self::SafePointMismatch => SQLSTATE_INTERNAL_ERROR,
      Self::Aborted => SQLSTATE_QUERY_CANCELED,
      Self::InvalidSafePointTtl
      | Self::ZeroSafePoint
      | Self::InvalidServiceId
      | Self::SafePointBehindFloor { .. } => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::InboundEmptyKey
      | Self::CorruptLogicalKey
      | Self::OldValueMissing
      | Self::InboundStartAfterCommit { .. }
      | Self::InboundCommitAboveResolved { .. }
      | Self::InboundPutWithoutValue
      | Self::InboundDeleteWithValue
      | Self::InboundOutOfOrder { .. }
      | Self::InboundEmptyDdl
      | Self::InboundDdlScopeMismatch { .. }
      | Self::InboundDdlCommitAboveResolved { .. }
      | Self::InboundDdlMixedWithRows { .. }
      | Self::SysSlotForSink
      | Self::SlotEngineMismatch { .. } => SQLSTATE_PROTOCOL_VIOLATION,
    }
  }

  /// Whether replaying the same operation may make progress.
  #[must_use]
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Kv(err) => err.is_retryable(),
      Self::Base(BaseError::Conflict | BaseError::Deadlock) => true,
      Self::Base(BaseError::Io(io_err)) => matches!(
        io_err.kind(),
        io::ErrorKind::ConnectionReset
          | io::ErrorKind::ConnectionAborted
          | io::ErrorKind::BrokenPipe
      ),
      Self::Base(_) | Self::ReplFail(_) | Self::Type(_) => false,
      Self::Mesh(MeshError::QueueFull { .. }) => true,
      Self::Mesh(_)
      | Self::ResolvedTsRegressed { .. }
      | Self::Aborted
      | Self::InvalidSafePointTtl
      | Self::ZeroSafePoint
      | Self::SafePointMismatch
      | Self::InvalidServiceId
      | Self::SafePointBehindFloor { .. }
      | Self::InboundEmptyKey
      | Self::CorruptLogicalKey
      | Self::OldValueMissing
      | Self::InboundStartAfterCommit { .. }
      | Self::InboundCommitAboveResolved { .. }
      | Self::InboundPutWithoutValue
      | Self::InboundDeleteWithValue
      | Self::InboundOutOfOrder { .. }
      | Self::InboundEmptyDdl
      | Self::InboundDdlScopeMismatch { .. }
      | Self::InboundDdlCommitAboveResolved { .. }
      | Self::InboundDdlMixedWithRows { .. }
      | Self::SysSlotForSink
      | Self::SlotEngineMismatch { .. } => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  #[must_use]
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Kv(err) => kv_timeout_kind(err),
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      _ => None,
    }
  }
}

impl From<Error> for BaseError {
  fn from(err: Error) -> Self {
    match err {
      Error::Kv(inner) => kv_err_to_base(inner),
      Error::Base(inner) => inner,
      Error::Type(inner) => match inner {
        TypeErr::InvalidId(msg) | TypeErr::InvalidValue(msg) => Self::InvalidParameter(msg),
        TypeErr::Unsupported(msg) => Self::Unsupported(msg),
        _ => Self::Codec("cdc keyspace type failure"),
      },
      Error::ReplFail(_) => Self::Sql("cdc replication sink failed"),
      Error::Mesh(inner) => Self::Io(io::Error::from(inner)),
      Error::ResolvedTsRegressed { .. } => Self::Internal("cdc resolved timestamp regressed"),
      Error::Aborted => Self::Canceled,
      Error::InvalidSafePointTtl => Self::InvalidParameter("cdc safe point ttl must be positive"),
      Error::ZeroSafePoint => Self::InvalidParameter("cdc safe point cannot be zero"),
      Error::SafePointMismatch => {
        Self::InvalidParameter("cdc safe point registration does not match the pipeline")
      }
      Error::InvalidServiceId => Self::InvalidParameter("cdc service id is not namespaced"),
      Error::SafePointBehindFloor { .. } => {
        Self::InvalidParameter("cdc safe point lies behind transaction safe point")
      }
      Error::InboundEmptyKey
      | Error::CorruptLogicalKey
      | Error::OldValueMissing
      | Error::InboundStartAfterCommit { .. }
      | Error::InboundCommitAboveResolved { .. }
      | Error::InboundPutWithoutValue
      | Error::InboundDeleteWithValue
      | Error::InboundOutOfOrder { .. }
      | Error::InboundEmptyDdl
      | Error::InboundDdlScopeMismatch { .. }
      | Error::InboundDdlCommitAboveResolved { .. }
      | Error::InboundDdlMixedWithRows { .. } => {
        Self::Protocol("inbound cdc batch violates its ordering contract")
      }
      Error::SysSlotForSink => {
        Self::Protocol("cdc control-plane slot cannot feed a replication sink")
      }
      Error::SlotEngineMismatch { .. } => {
        Self::Protocol("cdc pipeline engine does not match the sink engine")
      }
    }
  }
}

/// Result alias shared by the CDC pipeline.
pub type Result<T> = result::Result<T, Error>;
