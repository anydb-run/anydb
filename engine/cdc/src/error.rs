//! Failures raised by the shared CDC pipeline.

use std::{io, result};

use anydb_base::{
  EngineKind, Error as BaseError, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_IO_ERROR, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED, TimeoutKind,
};
use hio_mesh::MeshError;
use thiserror::Error;

/// Failure of one CDC pipeline, safe-point or watch operation.
#[derive(Debug, Error)]
pub enum Error {
  /// TiKV CDC transport or keyspace failure.
  #[error(transparent)]
  Kv(#[from] anydb_kv::KvError),
  /// Shared base-layer failure returned by a replication sink.
  #[error(transparent)]
  Base(#[from] BaseError),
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
  /// A safe point lags behind the GC bound and would not pin the history.
  #[error("cdc safe point {requested} is behind the GC bound {min_safe_point}")]
  SafePointBehindGc {
    /// Requested barrier timestamp.
    requested: u64,
    /// Minimum safe point PD already enforces.
    min_safe_point: u64,
  },
  /// A safe point cannot be installed before any change was emitted.
  #[error("cdc safe point cannot be zero")]
  ZeroSafePoint,
  /// A registration does not protect the pipeline's keyspace and slot.
  #[error("cdc safe point registration does not match the pipeline keyspace")]
  SafePointMismatch,
  /// A service identifier does not carry the expected keyspace namespace.
  #[error("cdc service id is not namespaced by the configured keyspace")]
  InvalidServiceId,
  /// A control-plane slot was handed to a sink that only supports engine slots.
  #[error("cdc control-plane slot cannot feed an engine replication sink")]
  SysSlotForSink,
  /// The pipeline slot and the sink target different engines.
  #[error("cdc pipeline engine {pipeline} does not match sink engine {sink}")]
  SlotEngineMismatch {
    /// Engine of the subscribed keyspace slot.
    pipeline: EngineKind,
    /// Engine declared by the replication sink.
    sink: EngineKind,
  },
  /// One source frame would push the ordered spill buffer past its bound.
  #[error("cdc spill buffer cap {cap} is exceeded by {incoming} incoming changes")]
  SpillOverflow {
    /// Configured capacity of the ordered spill buffer.
    cap: usize,
    /// Number of changes the rejected source frame carried.
    incoming: usize,
  },
}

impl Error {
  /// ISO SQLSTATE exposed by the server layer for this failure.
  ///
  /// A wrapped KV, base or mesh failure keeps the exact classification of the
  /// origin; only the CDC-specific variants map to their own code.
  #[must_use]
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Kv(err) => err.sqlstate(),
      Self::Base(err) => err.sqlstate(),
      Self::Mesh(_) => SQLSTATE_IO_ERROR,
      Self::ResolvedTsRegressed { .. }
      | Self::SafePointBehindGc { .. }
      | Self::SafePointMismatch => SQLSTATE_INTERNAL_ERROR,
      Self::Aborted => SQLSTATE_QUERY_CANCELED,
      Self::InvalidSafePointTtl | Self::ZeroSafePoint | Self::InvalidServiceId => {
        SQLSTATE_INVALID_PARAMETER_VALUE
      }
      Self::SysSlotForSink | Self::SlotEngineMismatch { .. } => SQLSTATE_PROTOCOL_VIOLATION,
      Self::SpillOverflow { .. } => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    }
  }

  /// Whether replaying the same operation may make progress.
  ///
  /// A mesh queue that is momentarily full is the cross-core backpressure
  /// signal, and a spill overflow clears as soon as the caller emits the
  /// buffered changes; every other CDC failure is final for the current call.
  #[must_use]
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Kv(err) => err.is_retryable(),
      // An expired timeout is final: replaying it would outlive the caller's
      // budget. Only conflicts and transient connection faults are replayable.
      Self::Base(BaseError::Conflict | BaseError::Deadlock) => true,
      Self::Base(BaseError::Io(io_err)) => matches!(
        io_err.kind(),
        io::ErrorKind::ConnectionReset
          | io::ErrorKind::ConnectionAborted
          | io::ErrorKind::BrokenPipe
      ),
      Self::Base(_) => false,
      Self::Mesh(MeshError::QueueFull { .. }) => true,
      Self::SpillOverflow { .. } => true,
      Self::Mesh(_)
      | Self::ResolvedTsRegressed { .. }
      | Self::Aborted
      | Self::InvalidSafePointTtl
      | Self::SafePointBehindGc { .. }
      | Self::ZeroSafePoint
      | Self::SafePointMismatch
      | Self::InvalidServiceId
      | Self::SysSlotForSink
      | Self::SlotEngineMismatch { .. } => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  #[must_use]
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Kv(err) => err.timeout_kind(),
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      _ => None,
    }
  }
}

impl From<Error> for BaseError {
  fn from(err: Error) -> Self {
    match err {
      Error::Kv(inner) => inner.into(),
      Error::Base(inner) => inner,
      Error::Mesh(inner) => Self::Io(io::Error::from(inner)),
      Error::ResolvedTsRegressed { .. } => Self::Internal("cdc resolved timestamp regressed"),
      Error::Aborted => Self::Canceled,
      Error::InvalidSafePointTtl => Self::InvalidParameter("cdc safe point ttl must be positive"),
      Error::SafePointBehindGc { .. } => Self::Internal("cdc safe point is behind the GC bound"),
      Error::ZeroSafePoint => Self::InvalidParameter("cdc safe point cannot be zero"),
      Error::SafePointMismatch => {
        Self::InvalidParameter("cdc safe point registration does not match the pipeline")
      }
      Error::InvalidServiceId => Self::InvalidParameter("cdc service id is not namespaced"),
      Error::SysSlotForSink => {
        Self::Protocol("cdc control-plane slot cannot feed a replication sink")
      }
      Error::SlotEngineMismatch { .. } => {
        Self::Protocol("cdc pipeline engine does not match the sink engine")
      }
      Error::SpillOverflow { .. } => Self::LimitExceeded("cdc spill buffer capacity"),
    }
  }
}

/// Result alias shared by the CDC pipeline.
pub type Result<T> = result::Result<T, Error>;
