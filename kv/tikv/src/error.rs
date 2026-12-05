//! Errors raised by the TiKV client and their PostgreSQL mapping.

use std::io;

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_flow::FlowError;
use anydb_grpc::GrpcError;
use anydb_kv_proto::kvrpcpb::LockInfo;
use anydb_tuple::Error as TupleError;
use thiserror::Error;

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
}

impl LockedKey {
  /// Builds the client view of one TiKV lock.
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

impl From<KvError> for BaseError {
  fn from(err: KvError) -> Self {
    match err {
      KvError::Timeout(kind) => Self::Timeout(kind),
      KvError::Conflict | KvError::KeyLocked(_) => Self::Conflict,
      KvError::Deadlock => Self::Deadlock,
      KvError::CommitTsExpired
      | KvError::TxnNotFound
      | KvError::TxnLockNotFound
      | KvError::PrimaryMismatch => Self::Conflict,
      KvError::RegionError(msg) => Self::Protocol(msg),
      KvError::DataNotReady => Self::Protocol("replica data is not ready"),
      KvError::InvalidKeyspace(msg) | KvError::UnsafeDestroyRejected(msg) => Self::Scope(msg),
      KvError::Coprocessor(msg) | KvError::Cdc(msg) => Self::Protocol(msg),
      KvError::Grpc(inner) => match inner {
        GrpcError::Timeout(kind) => Self::Timeout(kind),
        GrpcError::Closed | GrpcError::Unavailable => Self::Protocol("grpc peer unavailable"),
        GrpcError::Io(inner) => Self::Io(io::Error::other(inner.to_string())),
        _ => Self::Protocol("grpc transport failure"),
      },
      KvError::Flow(inner) => inner.into(),
      KvError::Tuple(_) => Self::Codec("tuple codec failure"),
      KvError::Base(inner) => inner,
    }
  }
}

/// Client result alias.
pub type KvResult<T> = Result<T, KvError>;
