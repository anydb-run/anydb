//! Typed errors shared by usage buffers, collector flushes and materialized reads.

use core::result::Result as CoreResult;
use std::io;

use anydb_base::{Error as BaseError, TimeoutKind, kv_err_to_base};
use anydb_spi_kv::{KvErr, kv_err_sqlstate};
use anydb_spi_rel::RelErr;
use anydb_spi_tenant::Error as TenantSpiErr;
use thiserror::Error;

use crate::bucket::UsageTarget;

/// Result alias for `anydb_usage`.
pub type Result<T> = CoreResult<T, Error>;

/// Typed failure produced by usage aggregation, storage writes or folding.
#[derive(Debug, Error)]
pub enum Error {
  /// Base engine error.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// Storage backend error.
  #[error("kv error: {0}")]
  Kv(#[from] KvErr),
  /// Relational static-table engine error.
  #[error("rel error: {0}")]
  Rel(#[from] RelErr),
  /// Operation hit a caller timeout budget.
  #[error("usage operation timed out: {0:?}")]
  Timeout(TimeoutKind),
  /// Operation was aborted before completion.
  #[error("usage operation canceled")]
  Canceled,
  /// Optimistic transaction lost all CAS retries.
  #[error("usage transaction conflict after {rounds} rounds")]
  Conflict {
    /// Retry rounds attempted before giving up.
    rounds: u32,
  },
  /// Collector memory capacity ceiling was reached.
  #[error("usage buffer full ({len}/{cap} entries)")]
  Capacity {
    /// Entries currently buffered.
    len: usize,
    /// Hard entry ceiling.
    cap: usize,
  },
  /// Batch transfer failed because the worker-to-Infra ring is full.
  #[error("usage ring is full")]
  Full,
  /// Usage ownership, database lifetime state or fold range violated invariants.
  #[error("invalid usage owner or unconfirmed interval")]
  InvalidUsage,
  /// Target engine keyspace has no registered backend.
  #[error("usage target {0:?} has no registered backend")]
  MissingTarget(UsageTarget),
  /// Receiver endpoint has already closed.
  #[error("usage collector channel closed")]
  ChannelClosed,
  /// A newer boot epoch or writer epoch superseded this writer.
  #[error("usage writer epoch superseded")]
  StaleWriter,
  /// Caller requires durable durability on a channel without a collector flush loop.
  #[error("usage flush requires a running collector")]
  NotDurable,
  /// Stored value width or tag does not match its table format.
  #[error("corrupt usage summary or delta value")]
  CorruptValue,
}

impl Error {
  /// Whether retrying the operation may succeed.
  #[inline]
  #[must_use]
  pub const fn is_retryable(&self) -> bool {
    match self {
      Self::Conflict { .. } | Self::Capacity { .. } | Self::Full => true,
      Self::Kv(inner) => inner.is_retryable(),
      Self::Rel(RelErr::Kv(inner)) => inner.is_retryable(),
      Self::Base(BaseError::Conflict) => true,
      Self::Base(_) => false,
      Self::Timeout(_)
      | Self::Canceled
      | Self::InvalidUsage
      | Self::MissingTarget(_)
      | Self::ChannelClosed
      | Self::StaleWriter
      | Self::NotDurable
      | Self::CorruptValue
      | Self::Rel(_) => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  #[must_use]
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Kv(inner) => kv_err_timeout_kind(inner),
      Self::Rel(RelErr::Kv(inner)) => kv_err_timeout_kind(inner),
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      _ => None,
    }
  }

  /// SQLSTATE code when backed by a KV error.
  #[must_use]
  pub fn sqlstate(&self) -> Option<&'static str> {
    match self {
      Self::Kv(inner) => Some(kv_err_sqlstate(inner)),
      Self::Rel(RelErr::Kv(inner)) => Some(kv_err_sqlstate(inner)),
      _ => None,
    }
  }
}

const fn kv_err_timeout_kind(err: &KvErr) -> Option<TimeoutKind> {
  match err {
    KvErr::LockTimeout => Some(TimeoutKind::Lock),
    _ => None,
  }
}

impl From<Error> for BaseError {
  fn from(error: Error) -> Self {
    match error {
      Error::Base(error) => error,
      Error::Kv(error) => kv_err_to_base(error),
      Error::Rel(RelErr::Kv(error)) => kv_err_to_base(*error),
      Error::Rel(other) => Self::Io(io::Error::other(other.to_string())),
      Error::Timeout(kind) => Self::Timeout(kind),
      Error::Canceled => Self::Canceled,
      Error::Conflict { .. } => Self::Conflict,
      Error::Capacity { .. } | Error::Full => Self::LimitExceeded("usage capacity exceeded"),
      Error::InvalidUsage => Self::InvalidParameter("invalid usage owner or unconfirmed interval"),
      Error::MissingTarget(_) => Self::InvalidParameter("usage target has no backend"),
      Error::ChannelClosed => Self::Protocol("usage channel is closed"),
      Error::StaleWriter => Self::Protocol("usage writer superseded"),
      Error::NotDurable => Self::Protocol("usage flush requires a durable collector"),
      Error::CorruptValue => Self::Codec("malformed usage value"),
    }
  }
}

impl From<Error> for TenantSpiErr {
  fn from(error: Error) -> Self {
    match error {
      Error::Timeout(_) => Self::GateBlocked,
      Error::Conflict { .. } => Self::Conflict,
      Error::Capacity { .. } | Error::Full => Self::QuotaExceeded,
      Error::InvalidUsage | Error::MissingTarget(_) => {
        Self::InvalidArgument("invalid usage target or range")
      }
      Error::CorruptValue => Self::InvalidRow(Box::from("malformed usage row")),
      other => Self::Backend(other.to_string().into_boxed_str()),
    }
  }
}
