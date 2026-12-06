//! Errors raised by the TiKV client and their PostgreSQL mapping.

use std::io;

use anydb_base::{
  Error as BaseError, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_IO_ERROR, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNIQUE_VIOLATION, TimeoutKind,
};
use anydb_flow::FlowError;
use anydb_grpc::GrpcError;
use anydb_kv_proto::kvrpcpb::LockInfo;
use anydb_tuple::Error as TupleError;
use thiserror::Error;

/// gRPC status `CANCELLED`.
const GRPC_STATUS_CANCELLED: i32 = 1;
/// gRPC status `DEADLINE_EXCEEDED`.
const GRPC_STATUS_DEADLINE_EXCEEDED: i32 = 4;
/// gRPC status `UNAVAILABLE`.
const GRPC_STATUS_UNAVAILABLE: i32 = 14;

/// A lock held by another transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockedKey {
  /// Physical key that is locked.
  pub key: Vec<u8>,
  /// Start timestamp of the transaction owning the lock.
  pub lock_ts: u64,
  /// Primary key of the owning transaction.
  pub primary: Vec<u8>,
  /// Remaining lease of the lock in milliseconds.
  pub ttl: u64,
  /// Lock kind as reported by `kvrpcpb::Op`.
  pub lock_type: i32,
  /// Minimum commit timestamp carried by an async-commit lock.
  pub min_commit_ts: u64,
  /// Whether the owning transaction uses async commit.
  pub use_async_commit: bool,
  /// Secondary keys of an async-commit transaction.
  pub secondary_li: Vec<Vec<u8>>,
  /// Number of keys in the owning transaction.
  pub txn_size: u64,
  /// `for_update_ts` of a pessimistic lock, or zero for an optimistic lock.
  pub for_update_ts: u64,
  /// Shared-lock holders nested in a shared-lock container.
  pub shared_lock_li: Vec<LockedKey>,
}

impl LockedKey {
  /// Builds the client view of one TiKV lock.
  ///
  /// A shared-lock container carries one nested [`LockInfo`] per holder, so the
  /// nested views are unpacked recursively: resolving only the empty container
  /// would leave every real holder alive.
  pub fn from_info(info: &LockInfo) -> Self {
    Self {
      key: info.key.clone(),
      lock_ts: info.lock_version,
      primary: info.primary_lock.clone(),
      ttl: info.lock_ttl,
      lock_type: info.lock_type,
      min_commit_ts: info.min_commit_ts,
      use_async_commit: info.use_async_commit,
      secondary_li: info.secondary_li.clone(),
      txn_size: info.txn_size,
      for_update_ts: info.lock_for_update_ts,
      shared_lock_li: info.shared_lock_li.iter().map(Self::from_info).collect(),
    }
  }
}

/// Failure of one TiKV client operation.
#[derive(Debug, Error)]
pub enum KvError {
  /// A statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),
  /// A write-write, read-set or scan conflict; retrying is safe.
  #[error("transaction conflict")]
  Conflict,
  /// A `NotExist` write assertion failed because the key already holds a value.
  #[error("key already exists")]
  AlreadyExist,
  /// Another transaction holds a lock on one of the requested keys.
  #[error("key locked by transaction {0:?}")]
  KeyLocked(Box<LockedKey>),
  /// The storage layer detected a lock cycle.
  #[error("deadlock detected")]
  Deadlock,
  /// The requested commit timestamp is below the minimum commit timestamp.
  #[error("commit timestamp expired")]
  CommitTsExpired,
  /// The primary key carries no lock and no commit record.
  #[error("transaction not found")]
  TxnNotFound,
  /// The transaction lock disappeared before commit.
  #[error("transaction lock not found")]
  TxnLockNotFound,
  /// The key belongs to a different primary transaction.
  #[error("primary key mismatch")]
  PrimaryMismatch,
  /// Region metadata is stale or the request must be retried elsewhere.
  #[error("region error: {0}")]
  RegionError(&'static str),
  /// A replica has not applied a timestamp high enough for the read.
  #[error("replica data is not ready")]
  DataNotReady,
  /// The requested API v2 keyspace is missing or not enabled.
  #[error("invalid keyspace: {0}")]
  InvalidKeyspace(&'static str),
  /// A range destruction request crossed the keyspace or system-table guard.
  #[error("unsafe destroy range rejected: {0}")]
  UnsafeDestroyRejected(&'static str),
  /// Coprocessor compilation or execution failed.
  #[error("coprocessor: {0}")]
  Coprocessor(&'static str),
  /// Change data capture failed.
  #[error("cdc: {0}")]
  Cdc(&'static str),
  /// Transport failure forwarded without losing its kind.
  #[error(transparent)]
  Grpc(#[from] GrpcError),
  /// Flow control or cancellation failure.
  #[error(transparent)]
  Flow(#[from] FlowError),
  /// Tuple or vector codec failure.
  #[error("tuple codec failure: {0}")]
  Tuple(#[from] TupleError),
  /// A failure forwarded from the shared base layer.
  #[error(transparent)]
  Base(#[from] BaseError),
}

impl KvError {
  /// ISO SQLSTATE of this failure.
  ///
  /// This is the single authoritative classification every engine reuses
  /// instead of keeping its own copy. A wrapped transport, flow or base error
  /// keeps its own exact code.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Timeout(kind) => kind.sqlstate(),
      Self::AlreadyExist => SQLSTATE_UNIQUE_VIOLATION,
      Self::Conflict
      | Self::KeyLocked(_)
      | Self::CommitTsExpired
      | Self::TxnNotFound
      | Self::TxnLockNotFound
      | Self::PrimaryMismatch => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Deadlock => SQLSTATE_DEADLOCK_DETECTED,
      Self::Flow(inner) => inner.sqlstate(),
      Self::Grpc(inner) => inner.sqlstate(),
      Self::Base(inner) => inner.sqlstate(),
      Self::Tuple(inner) => inner.sqlstate(),
      Self::InvalidKeyspace(_) | Self::UnsafeDestroyRejected(_) => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::RegionError(_) | Self::DataNotReady | Self::Coprocessor(_) | Self::Cdc(_) => {
        SQLSTATE_IO_ERROR
      }
    }
  }

  /// Whether replaying the same operation may make progress.
  ///
  /// A conflict, lock, deadlock or transaction-status mismatch is resolved by
  /// retrying the transaction; a stale region or an unapplied replica is
  /// resolved by re-routing. A timeout needs a renewed budget and a codec or
  /// scope failure is final.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Conflict
      | Self::KeyLocked(_)
      | Self::Deadlock
      | Self::CommitTsExpired
      | Self::TxnNotFound
      | Self::TxnLockNotFound
      | Self::PrimaryMismatch
      | Self::RegionError(_)
      | Self::DataNotReady => true,
      Self::Flow(inner) => inner.is_retryable(),
      // An expired deadline needs a renewed budget; replaying it would only
      // consume the remaining budget without making progress.
      Self::Grpc(inner) => !inner.is_timeout() && inner.is_retryable(),
      // Forward the base layer's recovery class instead of flattening every
      // wrapped failure into a permanent one.
      Self::Base(BaseError::Conflict | BaseError::Deadlock) => true,
      Self::Base(BaseError::Io(io_err)) => matches!(
        io_err.kind(),
        io::ErrorKind::ConnectionReset
          | io::ErrorKind::ConnectionAborted
          | io::ErrorKind::BrokenPipe
      ),
      Self::AlreadyExist
      | Self::Timeout(_)
      | Self::Tuple(_)
      | Self::InvalidKeyspace(_)
      | Self::UnsafeDestroyRejected(_)
      | Self::Coprocessor(_)
      | Self::Cdc(_)
      | Self::Base(_) => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Flow(inner) => inner.timeout_kind(),
      // A `DEADLINE_EXCEEDED` status carries no `TimeoutKind`, but it is still
      // an expired statement deadline: reporting it keeps `PdClient::call`
      // from re-following the leader on an exhausted budget.
      Self::Grpc(inner) if inner.is_timeout() => match inner {
        GrpcError::Timeout(kind) => Some(*kind),
        _ => Some(TimeoutKind::Statement),
      },
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      _ => None,
    }
  }
}

impl From<KvError> for BaseError {
  fn from(err: KvError) -> Self {
    match err {
      KvError::Timeout(kind) => Self::Timeout(kind),
      // `BaseError` has no unique-violation category; callers that need the
      // exact `23505` keep the `KvError` and use its authoritative `sqlstate`.
      KvError::AlreadyExist => Self::Conflict,
      KvError::Conflict | KvError::KeyLocked(_) => Self::Conflict,
      KvError::Deadlock => Self::Deadlock,
      KvError::CommitTsExpired
      | KvError::TxnNotFound
      | KvError::TxnLockNotFound
      | KvError::PrimaryMismatch => Self::Conflict,
      KvError::RegionError(msg) => Self::Io(io::Error::other(msg)),
      KvError::DataNotReady => Self::Io(io::Error::other("replica data is not ready")),
      KvError::InvalidKeyspace(_) | KvError::UnsafeDestroyRejected(_) => Self::Permission,
      KvError::Coprocessor(msg) | KvError::Cdc(msg) => Self::Io(io::Error::other(msg)),
      KvError::Grpc(inner) => match inner {
        GrpcError::Timeout(kind) => Self::Timeout(kind),
        // Keep the underlying `ErrorKind` instead of flattening it into an
        // opaque message.
        GrpcError::Io(inner) => Self::Io(io::Error::from(inner)),
        GrpcError::Closed => Self::Io(io::Error::from(io::ErrorKind::ConnectionReset)),
        GrpcError::Unavailable => Self::Io(io::Error::from(io::ErrorKind::ConnectionAborted)),
        GrpcError::Status(status) => match status.code {
          GRPC_STATUS_CANCELLED => Self::Canceled,
          // An expired statement deadline keeps its exact `57014` SQLSTATE.
          GRPC_STATUS_DEADLINE_EXCEEDED => Self::Timeout(TimeoutKind::Statement),
          GRPC_STATUS_UNAVAILABLE => Self::Io(io::Error::from(io::ErrorKind::ConnectionAborted)),
          _ => Self::Internal("grpc status"),
        },
        // Only a malformed frame or codec failure is a protocol violation.
        GrpcError::Protocol(_) | GrpcError::Encode(_) | GrpcError::Decode(_) => {
          Self::Protocol("grpc transport failure")
        }
      },
      KvError::Flow(inner) => inner.into(),
      KvError::Tuple(inner) => inner.into(),
      KvError::Base(inner) => inner,
    }
  }
}

/// Client result alias.
pub type KvResult<T> = Result<T, KvError>;
